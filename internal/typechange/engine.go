package typechange

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/normalize"
)

// Engine says what a type that declares no size holds on one engine, which is all a
// transition needs that its two spellings do not say. The zero value states nothing about
// a bare type but its temporal digits.
type Engine struct {
	// TimeDigits is the fractional-second digits of a temporal type that declares none.
	TimeDigits int
	// Bare is what the engine's descriptor says about every other type.
	Bare descriptor.BareTypes
	// BitStoresBoolean reports an engine whose bare BIT holds a boolean, and
	// stores every number other than 0 under it as 1
	// ([descriptor.Comparison.BitStoresBoolean]).
	BitStoresBoolean bool
	// CodePageText reports an engine whose char, varchar and text hold the
	// characters of one code page, so a national character type under one of
	// them replaces a character the code page lacks without an error
	// ([descriptor.Comparison.CodePageText]).
	CodePageText bool
	// ConvertsTimeToNumber reports an engine whose ALTER converts a temporal or
	// interval column to a number in place
	// ([descriptor.Comparison.ConvertsTimeToNumber]). An engine no descriptor
	// describes is read by the kind of number instead ([Engine.Undescribed]).
	ConvertsTimeToNumber bool
	// ConvertsNumberToTime reports an engine whose ALTER converts a number
	// column to a temporal type in place, to the types NumberTimeTypes names
	// or to any where it names none
	// ([descriptor.Comparison.ConvertsNumberToTime]).
	ConvertsNumberToTime bool
	// NumberTimeTypes are the temporal type names a number converts to
	// ([descriptor.Comparison.NumberTimeTypes]).
	NumberTimeTypes []string
	// LossyJSON reports an engine whose JSON type drops values of the document
	// it parses ([descriptor.Comparison.LossyJSON]).
	LossyJSON bool
	// Undescribed reports an engine no dialect descriptor describes, such as an
	// executable provider's. Nothing states what its bare types hold, so a bare
	// decimal a column holds is read as one that may hold any fraction, and a
	// change that keeps fewer digits after the point reads the rows. The zero
	// value is a described engine that states nothing about bare types, as
	// ClickHouse's descriptor states nothing, where such a decimal is not read.
	Undescribed bool
	// Readings maps a type name of an engine no descriptor describes, in lower
	// case, to the spelling of a type this package reads that holds the same
	// values ([descriptor.Rounding.Readings]): YDB's Float is a 32-bit float,
	// so it reads float4. Every method reads a type whose name has a reading
	// as the reading; see [Engine.Reading]. Nil reads every type as it is
	// spelled.
	Readings map[string]string
}

// EngineOf is the engine a dialect descriptor's comparison states: the digits of a
// temporal type that declares none, what every other bare type holds, whether a
// bare BIT holds a boolean, and whether an ALTER converts a time to a number
// or a number to a time. The comparison and a plan file's rounding records
// read a transition through it, so the two cannot answer one transition
// differently.
func EngineOf(comparison descriptor.Comparison) Engine {
	return Engine{
		TimeDigits: comparison.TimePrecision.Default, Bare: comparison.BareTypes,
		BitStoresBoolean: comparison.BitStoresBoolean, CodePageText: comparison.CodePageText,
		ConvertsTimeToNumber: comparison.ConvertsTimeToNumber,
		ConvertsNumberToTime: comparison.ConvertsNumberToTime, NumberTimeTypes: strings.Fields(comparison.NumberTimeTypes),
		LossyJSON: comparison.LossyJSON,
	}
}

// Reading is typ as this package reads it on the engine ([Engine.Readings]):
// its name, in lower case, replaced by the name's reading. The name is every
// word of the type outside its parentheses and up to its brackets, so
// `timestamp(3) with time zone` is named `timestamp with time zone`, as
// `timestamp with time zone` is. The parentheses and the brackets are kept, so
// `Float[]` reads `float4[]`, except a parenthesized list where the reading
// writes one of its own, since the reading then states the whole type. The
// type inside a ClickHouse Nullable, LowCardinality or Array is read the same
// way. A type whose name has no reading, and every type on an engine that
// states none, is returned as it is.
func (e Engine) Reading(typ string) string {
	if len(e.Readings) == 0 {
		return typ
	}
	trimmed := strings.TrimSpace(typ)
	for _, wrapper := range []string{"nullable(", "lowcardinality(", "array("} {
		if hasWrapper(trimmed, wrapper) {
			return trimmed[:len(wrapper)] + e.Reading(trimmed[len(wrapper):len(trimmed)-1]) + ")"
		}
	}
	end := strings.IndexAny(trimmed, "([")
	if end < 0 {
		end = len(trimmed)
	}
	name, rest := trimmed[:end], trimmed[end:]
	arguments := ""
	if strings.HasPrefix(rest, "(") {
		if closing := strings.Index(rest, ")"); closing >= 0 {
			arguments, rest = rest[:closing+1], rest[closing+1:]
		}
	}
	words, brackets := rest, ""
	if open := strings.Index(rest, "["); open >= 0 {
		words, brackets = rest[:open], rest[open:]
	}
	reading, found := e.Readings[strings.Join(strings.Fields(strings.ToLower(name+" "+words)), " ")]
	if !found {
		return typ
	}
	if strings.Contains(reading, "(") {
		arguments = ""
	}
	return reading + arguments + brackets
}

// Narrows is [IsNarrowing], as the engine reads a type that declares no size. It also
// answers a transition that declares a size on one side only, which [IsNarrowing] cannot.
func (e Engine) Narrows(oldType, newType string) bool {
	return narrows(e.Reading(oldType), e.Reading(newType), &e)
}

// Widens is [IsWidening], as the engine reads a type that declares no size.
func (e Engine) Widens(oldType, newType string) bool {
	return widens(e.Reading(oldType), e.Reading(newType), &e)
}

// Same reports that two spellings name one type, where a size one of them leaves out is
// the size the other declares: `char` and `char(1)`, or `float` and `float(53)` where
// that is what a bare FLOAT holds. It answers false for a type whose size this package
// does not read, which says nothing about whether the two differ.
func (e Engine) Same(left, right string) bool {
	if !e.Bare.Stated {
		return false
	}
	leftSize, leftOK := e.resolvedSize(e.Reading(left))
	rightSize, rightOK := e.resolvedSize(e.Reading(right))
	return leftOK && rightOK && leftSize == rightSize
}

// resolvedSize is a type as what it holds rather than how it is spelled, so that two
// spellings of one type read alike. An array is its element and a marker, and a numeric
// type carries its sign and its zero fill, which normalizeName takes out of a name:
// DECIMAL(10,2) UNSIGNED refuses the -5.00 that DECIMAL(10,2) holds. It is false for a
// type with no size to resolve.
func (e Engine) resolvedSize(raw string) (string, bool) {
	element, isArray := normalize.ArrayElement(normalizeName(raw))
	resolved, ok := e.resolvedInterval(element)
	if !ok {
		resolved, ok = e.resolvedElement(parseSpec(element))
		resolved += numericAttributes(raw)
	}
	if isArray {
		resolved += "[]"
	}
	return resolved, ok
}

// numericAttributes is the sign and the zero fill a numeric type declares. A type with a
// zero fill is unsigned: MySQL stores DECIMAL(10,2) ZEROFILL as DECIMAL(10,2) UNSIGNED
// ZEROFILL.
func numericAttributes(raw string) string {
	switch {
	case HasZeroFill(raw):
		return " unsigned zerofill"
	case hasAttribute(raw, "unsigned"):
		return " unsigned"
	default:
		return ""
	}
}

// HasZeroFill reports a numeric type of the MySQL family that pads a value with zeros
// to its display width. It is a part of the type that no size says.
func HasZeroFill(raw string) bool { return hasAttribute(raw, "zerofill") }

// hasAttribute reports whether word stands in raw outside its parentheses.
func hasAttribute(raw, word string) bool {
	if open := strings.Index(raw, "("); open >= 0 {
		if closing := strings.LastIndex(raw, ")"); closing > open {
			raw = raw[:open] + " " + raw[closing+1:]
		}
	}
	return slices.ContainsFunc(strings.Fields(raw), func(field string) bool { return strings.EqualFold(field, word) })
}

func (e Engine) resolvedElement(s spec) (string, bool) {
	switch {
	case s.name == "money" || s.name == "smallmoney":
		// Money holds what a decimal of its size does, and it is a type of its
		// own: PostgreSQL prints it in the server's currency format, and SQL
		// Server divides it at four digits.
		return s.name, true
	case s.kind == "decimal":
		size, ok := decimalSizeOf(s, &e)
		if !ok || size.unlimited {
			return "decimal", ok
		}
		return fmt.Sprintf("decimal(%d,%d)", size.precision, size.scale), true
	case isSizedString(s.name):
		length, ok := stringLength(s, &e)
		return fmt.Sprintf("%s(%d)", stringFamily(s.name), length), ok
	case s.kind == "binary" || isBitType(s.name):
		return e.resolvedBytes(s)
	case s.name == "year":
		return "year", true
	case isTextType(s.name):
		tier, ok := lobTier(s, spec{}, &e)
		return fmt.Sprintf("text(%d)", tier), ok
	}
	if bits, ok := e.floatBits(s); ok {
		return fmt.Sprintf("float(%d)", bits), true
	}
	return "", false
}

// resolvedBytes reads the binary and bit types, whose length holds what a string's does.
// Every tiered name is a blob, where a length keeps the name it was declared with.
func (e Engine) resolvedBytes(s spec) (string, bool) {
	var length int
	var ok bool
	family := s.name
	if isBitType(s.name) {
		length, ok = bitLength(s, &e)
		if family == "bit varying" {
			family = "varbit"
		}
	} else {
		length, ok = binaryLength(s, spec{}, &e)
		if _, tiered := lobTier(s, spec{}, &e); tiered {
			family = "blob"
		}
	}
	return fmt.Sprintf("%s(%d)", family, length), ok
}

// stringFamily folds the names of one string type. PostgreSQL's catalog calls `char(1)`
// `bpchar(1)`, and a bare bpchar differs from a bare char by the length it resolves to.
// NVARCHAR stands with VARCHAR as the comparison already folds it, and NCHAR stands alone
// as it does there. Oracle's NVARCHAR2 stands alone too: it holds the national character
// set, which another column of the same length does not.
func stringFamily(name string) string {
	switch name {
	case "char", "character", "bpchar":
		return "char"
	case "varchar", "nvarchar", "varchar2":
		return "varchar"
	default:
		return name
	}
}

// resolvedInterval reads an interval as the digits the engine gives it, so Oracle's
// INTERVAL DAY TO SECOND is the DAY(2) TO SECOND(6) its catalog reports.
func (e Engine) resolvedInterval(clean string) (string, bool) {
	if !strings.HasPrefix(clean, "interval") {
		return "", false
	}
	interval, ok := parseTemporal(clean)
	if !ok || interval.family != familyInterval {
		return "", false
	}
	leading, _ := interval.resolvedLeading(&e)
	digits, _ := interval.resolvedDigits(&e)
	return fmt.Sprintf("interval(%d,%d,%d)", interval.smallest, leading, digits), true
}

// floatBits is the mantissa of a floating-point type, as the engine reads a name it
// spells its own way. MySQL's FLOAT(10,2) declares digits rather than bits and has no
// answer here. ClickHouse's BFloat16 keeps a Float32's range in eight bits of
// mantissa: measured on 26.11, 1.2345 reads 1.234375 under it.
func (e Engine) floatBits(s spec) (int, bool) {
	const brainBits, singleBits, doubleBits = 8, 24, 53
	switch s.name {
	case "bfloat16":
		return brainBits, true
	case "float4", "float32", "binary_float":
		return singleBits, true
	case "float8", "float64", "binary_double", "double":
		return doubleBits, len(s.args) == 0
	case "real":
		return e.Bare.RealBits, e.Bare.RealBits > 0
	case "float":
		switch {
		case !e.Bare.Stated:
			return 0, false
		case len(s.args) == 0:
			return e.Bare.FloatBits, e.Bare.FloatBits > 0
		case len(s.args) > 1:
			return 0, false
		case e.Bare.FloatKeepsPrecision:
			return s.arg, true
		case s.arg <= singleBits:
			return singleBits, true
		default:
			return doubleBits, true
		}
	default:
		return 0, false
	}
}
