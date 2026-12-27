package datadiff

import (
	"encoding/hex"
	"encoding/json"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"ptah.run/internal/normalize"
)

func (c columnComparison) typedValue(column string, value any) (string, bool) {
	if c.wallClockDateTime(column) {
		return dateTimeWallClock(value)
	}
	declared := strings.ToUpper(strings.TrimSpace(c.types[column]))
	if c.typeAffinity {
		return affinityValue(declared, value)
	}
	base, _, _ := strings.Cut(declared, "(")
	base = strings.TrimSpace(base)
	switch base {
	case "DATE", "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ":
		return c.temporalValue(declared, base, value)
	case "BOOLEAN", "BOOL", "TINYINT":
		if base != "TINYINT" || declared == "TINYINT(1)" {
			return c.booleanValue(value)
		}
	case "DECIMAL", "DEC", "NUMERIC", "NUMBER":
		return decimalComparison(value, declared)
	case "REAL", "DOUBLE PRECISION", "DOUBLE", "FLOAT4", "FLOAT8", "FLOAT":
		if base == "FLOAT" && c.storage.DecimalFloat {
			return decimalComparison(value, "")
		}
		return floatComparison(value, c.floatBits(declared, base))
	case "CHAR", "CHARACTER", "NCHAR":
		text, ok := textValue(value)
		return strings.TrimRight(text, " "), ok
	case "JSONB", "JSON":
		if base == "JSONB" || c.storage.CanonicalJSON {
			return jsonComparison(value)
		}
	case "UUID":
		return c.uuidValue(value)
	}
	return "", false
}

func affinityValue(declared string, value any) (string, bool) {
	// SQLite's STRICT tables leave ANY values as given. The column type
	// alone cannot establish that an ANY value is coerced on write.
	if declared == "ANY" {
		return "", false
	}
	affinity := normalize.SQLiteAffinity(declared)
	switch affinity {
	case "INTEGER", "NUMERIC", "REAL":
	default:
		return "", false
	}
	text, ok := value.(string)
	if !ok {
		// SQLite stores binary literals as BLOB, even under numeric affinity.
		text, ok = numericText(value)
	}
	if !ok {
		return "", false
	}
	// Numeric affinity recognizes ASCII whitespace. Other whitespace is
	// stored with the original text.
	text = strings.Trim(text, " \t\r\n\v\f")
	if affinity != "REAL" {
		// An integer literal can use all 64 bits. Converting it to a float
		// first would merge adjacent stored integers above 2^53.
		if integer, err := strconv.ParseInt(text, 10, 64); err == nil {
			return strconv.FormatInt(integer, 10), true
		}
	}
	if !decimalSpelling.MatchString(text) {
		return "", false
	}
	number, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return "", false
	}
	if number >= math.MinInt64 && number < -float64(math.MinInt64) && number == float64(int64(number)) {
		return strconv.FormatInt(int64(number), 10), true
	}
	return strconv.FormatFloat(number, 'g', -1, 64), true
}

func (c columnComparison) uuidValue(value any) (string, bool) {
	text, ok := textValue(value)
	if !ok {
		return "", false
	}
	if !c.storage.FlexibleUUID {
		return strings.ToLower(text), true
	}
	// PostgreSQL accepts braces and permits hyphens after any group of four
	// digits. The driver returns one canonical form regardless of the input.
	if unwrapped, found := strings.CutPrefix(text, "{"); found {
		text, ok = strings.CutSuffix(unwrapped, "}")
		if !ok {
			return "", false
		}
	}
	var digits strings.Builder
	for group := range strings.SplitSeq(text, "-") {
		if len(group) == 0 || len(group)%4 != 0 {
			return "", false
		}
		digits.WriteString(group)
	}
	var uuid [16]byte
	if digits.Len() != hex.EncodedLen(len(uuid)) {
		return "", false
	}
	_, err := hex.Decode(uuid[:], []byte(digits.String()))
	return strings.ToLower(digits.String()), err == nil
}

func (c columnComparison) temporalValue(declared, base string, value any) (string, bool) {
	moment, ok := momentValue(value)
	if !ok {
		return "", false
	}
	switch {
	case base == "DATE" && !c.storage.DateIncludesTime:
		return moment.Format("2006-01-02"), true
	case base == "TIMESTAMPTZ" || strings.Contains(declared, "WITH TIME ZONE") ||
		(base == "TIMESTAMP" && c.storage.DateTimeWallClock):
		return moment.UTC().Format(time.RFC3339Nano), true
	default:
		// A timestamp without a time zone and Oracle DATE hold a wall clock.
		return dateTimeWallClock(moment)
	}
}

func momentValue(value any) (time.Time, bool) {
	if moment, ok := value.(time.Time); ok {
		return moment, true
	}
	if text, ok := textValue(value); ok {
		return parseMoment(text)
	}
	return time.Time{}, false
}

func (c columnComparison) booleanValue(value any) (string, bool) {
	text, ok := textValue(value)
	if !ok {
		text, _ = numericText(value)
	}
	acceptsBooleanText := !c.storage.DateTimeWallClock
	switch strings.ToLower(strings.TrimSpace(text)) {
	case "1":
		return "1", true
	case "0":
		return "0", true
	case "t", "true":
		return "1", acceptsBooleanText
	case "f", "false":
		return "0", acceptsBooleanText
	default:
		return "", false
	}
}

func decimalComparison(value any, declared string) (string, bool) {
	text, ok := textValue(value)
	if !ok {
		text, ok = numericText(value)
	}
	if !ok {
		return "", false
	}
	decimal, ok := decimalDigits(strings.TrimSpace(text))
	if !ok || decimal == "0" {
		return decimal, ok
	}
	if scale, fixed := decimalScale(declared); fixed {
		return roundDecimal(decimal, scale), true
	}
	return decimal, true
}

func decimalScale(declared string) (int64, bool) {
	_, args, found := strings.Cut(declared, "(")
	if !found {
		return 0, false
	}
	args, _, _ = strings.Cut(args, ")")
	_, scale, explicitScale := strings.Cut(args, ",")
	if !explicitScale {
		_, err := strconv.ParseUint(strings.TrimSpace(args), 10, 32)
		return 0, err == nil
	}
	result, err := strconv.ParseInt(strings.TrimSpace(scale), 10, 32)
	return result, err == nil
}

// roundDecimal simulates the precision of a fixed-scale database column.
// The input is canonical and has no leading or trailing coefficient zeros.
// Shift the exponent without allocating any leading or trailing zeros.
func roundDecimal(decimal string, scale int64) string {
	coefficient, writtenExponent, _ := strings.Cut(decimal, "e")
	exponent, _ := strconv.ParseInt(writtenExponent, 10, 64)
	if exponent+scale >= 0 {
		return decimal
	}
	digits := strings.TrimPrefix(coefficient, "-")
	kept := int64(len(digits)) + exponent + scale
	if kept < 0 {
		return "0"
	}
	rounded := new(big.Int)
	if kept > 0 {
		rounded.SetString(digits[:kept], 10)
	}
	if digits[kept] >= '5' {
		rounded.Add(rounded, big.NewInt(1))
	}
	if coefficient[0] == '-' {
		rounded.Neg(rounded)
	}
	result, _ := decimalDigits(rounded.String() + "e" + strconv.FormatInt(-scale, 10))
	return result
}

var decimalSpelling = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE]([+-]?[0-9]+))?$`)

// decimalDigits compares exact decimals without expanding the exponent or
// rounding large integers and fixed-point values to a float.
func decimalDigits(text string) (string, bool) {
	match := decimalSpelling.FindStringSubmatchIndex(text)
	if match == nil {
		return "", false
	}
	var exponent int64
	if match[2] >= 0 {
		var err error
		exponent, err = strconv.ParseInt(text[match[2]:match[3]], 10, 32)
		if err != nil {
			return "", false
		}
		text = text[:match[2]-1]
	}
	sign := ""
	if rest, negative := strings.CutPrefix(text, "-"); negative {
		text, sign = rest, "-"
	}
	whole, fraction, _ := strings.Cut(strings.TrimPrefix(text, "+"), ".")
	digits := strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return "0", true
	}
	trimmed := strings.TrimRight(digits, "0")
	exponent += int64(len(digits) - len(trimmed) - len(fraction))
	return sign + trimmed + "e" + strconv.FormatInt(exponent, 10), true
}

func (c columnComparison) floatBits(declared, base string) int {
	if base == "FLOAT4" || (base == "REAL" && !c.storage.DateTimeWallClock) {
		return 32
	}
	if base == "FLOAT" {
		parameters, hasParameters := strings.CutPrefix(declared, "FLOAT(")
		precision, err := strconv.Atoi(strings.TrimSuffix(parameters, ")"))
		if (!hasParameters && c.storage.DateTimeWallClock) || (hasParameters && err == nil && precision > 0 && precision <= 24) {
			return 32
		}
	}
	return 64
}

func floatComparison(value any, bits int) (string, bool) {
	text, ok := textValue(value)
	if !ok {
		text, ok = numericText(value)
	}
	if !ok || !decimalSpelling.MatchString(strings.TrimSpace(text)) {
		return "", false
	}
	number, err := strconv.ParseFloat(strings.TrimSpace(text), bits)
	if err != nil || math.IsInf(number, 0) {
		return "", false
	}
	if number == 0 {
		return "0", true
	}
	return strconv.FormatFloat(number, 'g', -1, bits), true
}

func jsonComparison(value any) (string, bool) {
	text, ok := textValue(value)
	if !ok || !json.Valid([]byte(text)) {
		return "", false
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	var document any
	if err := decoder.Decode(&document); err != nil {
		return "", false
	}
	encoded, err := json.Marshal(normalizeJSONNumbers(document))
	return string(encoded), err == nil
}

func normalizeJSONNumbers(value any) any {
	switch typed := value.(type) {
	case json.Number:
		if canonical, ok := decimalDigits(string(typed)); ok {
			return json.Number(canonical)
		}
	case map[string]any:
		for name, child := range typed {
			typed[name] = normalizeJSONNumbers(child)
		}
	case []any:
		for i, child := range typed {
			typed[i] = normalizeJSONNumbers(child)
		}
	}
	return value
}
