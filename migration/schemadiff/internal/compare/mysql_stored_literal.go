package compare

import (
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/normalize"
)

// mysqlStoredLiteralEqual recognizes storage conversions without rounding
// numeric or temporal values. Expressions and unrecognized literals still
// go through the ordinary default comparison.
func mysqlStoredLiteralEqual(field schemamodel.Field, column catalog.Column, declared, reported string) bool {
	if declared == "" || reported == "" || declared == reported {
		return false
	}
	base, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(field.Type)), "(")
	base, _, _ = strings.Cut(base, " ")
	if base == "enum" || len(field.Enum) > 0 {
		return mysqlEnumMemberEqual(field, column, declared, reported)
	}
	left, right := mysqlLiteralKey(base, declared), mysqlLiteralKey(base, reported)
	return left != "" && left == right
}

func mysqlEnumMemberEqual(field schemamodel.Field, column catalog.Column, declared, reported string) bool {
	collation := field.Collate
	if collation == "" {
		collation = column.EffectiveCollate
	}
	if collation == "" {
		collation = column.Collate
	}
	if !strings.HasSuffix(strings.ToLower(collation), "_ci") {
		return false
	}
	left, right := normalize.DefaultValue(declared, ""), normalize.DefaultValue(reported, "")
	return left != "" && strings.EqualFold(left, right)
}

func mysqlLiteralKey(base, value string) string {
	raw := strings.TrimSpace(value)
	switch base {
	case "int", "integer", "bigint", "tinyint", "mediumint", "smallint", "boolean", "bool", "decimal", "numeric", "float", "double", "real", "bit":
		return mysqlNumberKey(base, raw)
	case "date", "datetime", "timestamp", "time":
		literal := normalize.DefaultValue(raw, "")
		if strings.Trim(literal, "0123456789-: .") != "" {
			return ""
		}
		return mysqlTemporalKey(base, literal)
	case "year":
		year := normalize.DefaultValue(raw, "")
		if !isDigits(year) {
			return ""
		}
		if len(year) == 2 && isDigits(year) && (year != "00" || raw != year) {
			if year < "70" {
				return "20" + year
			}
			return "19" + year
		}
		return year
	}
	return ""
}

func mysqlNumberKey(base, raw string) string {
	if base == "bit" {
		if bits, ok := bitDigits(raw); ok {
			n, err := strconv.ParseUint(bits, 2, 64)
			if err != nil {
				return ""
			}
			return strconv.FormatUint(n, 10)
		}
	}
	switch strings.ToLower(raw) {
	case "true":
		return "1"
	case "false":
		return "0"
	}
	number := normalize.DefaultValue(raw, "")
	if !isBareNumber(number) {
		return ""
	}
	return normalize.DefaultValue(number, "decimal")
}

func mysqlTemporalKey(base, literal string) string {
	if base == "date" && len(literal) == 8 && isDigits(literal) {
		return literal[:4] + "-" + literal[4:6] + "-" + literal[6:]
	}
	if (base == "datetime" || base == "timestamp") && len(literal) == 10 && literal[4] == '-' && literal[7] == '-' {
		return literal + " 00:00:00"
	}
	if base == "time" && len(literal) == 5 && literal[2] == ':' {
		return literal + ":00"
	}
	if whole, fraction, ok := strings.Cut(literal, "."); ok && strings.Contains(whole, ":") && isDigits(fraction) {
		return strings.TrimSuffix(strings.TrimRight(literal, "0"), ".")
	}
	return literal
}
