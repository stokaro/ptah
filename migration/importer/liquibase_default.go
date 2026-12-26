package importer

import (
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
)

// liquibaseDefaultAttrs are the attributes that declare a column's default.
var liquibaseDefaultAttrs = []string{
	"defaultValue", "defaultValueNumeric", "defaultValueBoolean", "defaultValueDate", "defaultValueComputed",
}

// liquibaseColumnDefault reads the one default a column may declare. standard
// is the column's type as [liquibaseType.standard] names it.
//
// defaultValueNumeric and defaultValueDate hold a number and a date, or an
// expression the database evaluates, such as nextval('s') or now(). Liquibase
// writes the second without quotes, so quoting it would store the text, or the
// moment the migration ran, in every row.
func liquibaseColumnDefault(dialect, standard string, change liquibaseChange) (*ast.DefaultValue, error) {
	var set []string
	for _, key := range liquibaseDefaultAttrs {
		if _, ok := change.attrs[key]; ok {
			set = append(set, key)
		}
	}
	switch {
	case len(set) == 0:
		return nil, nil
	case len(set) > 1:
		return nil, fmt.Errorf("%s %s declares more than one default (%s)",
			change.display, change.attrs["name"], strings.Join(set, ", "))
	}
	value := change.attrs[set[0]]
	switch set[0] {
	case "defaultValueComputed":
		return liquibaseExpressionDefault(dialect, change, set[0], value)
	case "defaultValueBoolean":
		flag, err := liquibaseBool(change.display, set[0], value)
		if err != nil {
			return nil, err
		}
		return liquibaseBooleanDefault(standard, flag), nil
	case "defaultValueNumeric":
		value = strings.TrimSpace(value)
		if number, ok := liquibaseNumberDefault(standard, value); ok {
			return &ast.DefaultValue{Value: number, ValueSet: true}, nil
		}
		return liquibaseBareDefault(dialect, change, set[0], value)
	case "defaultValueDate":
		value = strings.TrimSpace(value)
		if match := liquibaseDate.FindStringSubmatch(value); match != nil {
			return liquibaseDateDefault(dialect, standard, change, match)
		}
		return liquibaseBareDefault(dialect, change, set[0], value)
	default:
		return liquibaseTextDefault(dialect, standard, value), nil
	}
}

// liquibaseNumberTypes are the standard types that hold a number.
var liquibaseNumberTypes = []string{
	"bigint", "int", "mediumint", "smallint", "tinyint", "decimal", "numeric", "currency", "smallmoney",
	"double", "float", "real",
}

// liquibaseBooleanDefault is the default for a defaultValueBoolean. A number
// column and a bit take 1 or 0. Liquibase writes the word TRUE for some of them,
// which MySQL and SQLite read as 1 and the other engines refuse.
func liquibaseBooleanDefault(standard string, flag bool) *ast.DefaultValue {
	value := fmt.Sprint(flag)
	if standard == "bit" || standard == "bit string" || slices.Contains(liquibaseNumberTypes, standard) {
		value = map[bool]string{true: "1", false: "0"}[flag]
	}
	return &ast.DefaultValue{Value: value, ValueSet: true}
}

// liquibaseNumber matches a number as every engine writes one.
var liquibaseNumber = regexp.MustCompile(`^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$`)

// liquibaseRadixInteger matches an integer in hexadecimal, octal or binary.
var liquibaseRadixInteger = regexp.MustCompile(`(?i)^[+-]?0(?:x[0-9a-f_]+|o[0-7_]+|b[01_]+)$`)

// liquibaseSeparatedDigits matches an underscore between two digits.
var liquibaseSeparatedDigits = regexp.MustCompile(`(\d)_(\d)`)

// liquibaseNumberDefault reads the number a defaultValueNumeric holds. An integer
// with a radix prefix and a number with digit separators are written in decimal
// without them, because an engine reads those spellings from some release on or
// not at all. A column that holds text gets the characters as they are.
func liquibaseNumberDefault(standard, value string) (string, bool) {
	number := value
	if liquibaseRadixInteger.MatchString(value) {
		integer, ok := new(big.Int).SetString(value, 0)
		if !ok {
			return "", false
		}
		number = integer.String()
	} else {
		// Twice, because the digit between two separators is part of one match.
		for range 2 {
			number = liquibaseSeparatedDigits.ReplaceAllString(number, "$1$2")
		}
	}
	if !liquibaseNumber.MatchString(number) {
		return "", false
	}
	if slices.Contains(liquibaseTextTypes, standard) || slices.Contains(liquibaseLargeTextTypes, standard) {
		return value, true
	}
	return number, true
}

// liquibaseDate matches an ISO 8601 date with or without a time, or a time
// alone. It captures the date, then the time and zone of each form. The seconds
// may be missing.
var liquibaseDate = regexp.MustCompile(
	`^(?:(\d{4}-\d{2}-\d{2})(?:([T ])(\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(Z|[+-]\d{2}:?\d{2})?)?` +
		`|(\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(Z|[+-]\d{2}:?\d{2})?)$`)

// liquibaseDateDefault is the default for the date or time match holds.
//
// A value with a zone names one instant, which a type with a time zone holds. In
// any other column Liquibase stores the instant in the zone of the machine it runs
// on, which the changelog does not say, so the value is refused.
func liquibaseDateDefault(dialect, standard string, change liquibaseChange, match []string) (*ast.DefaultValue, error) {
	value, date, separator, clock, zone := match[0], match[1], match[2], match[3]+match[5], match[4]+match[6]
	described, _ := platform.Lookup(dialect)
	if zone != "" {
		if standard != "timestamptz" || !strings.Contains(described.Conversion.PortableTypes[standard], "time zone") {
			return nil, fmt.Errorf("%s %s sets defaultValueDate to %q, which has a time zone; "+
				"Liquibase converts it to the zone of the machine it runs on, so write the converted value without a zone",
				change.display, change.attrs["name"], value)
		}
		zone = liquibaseZoneOffset(zone)
	}
	if !slices.Contains(liquibaseMomentTypes, standard) {
		return &ast.DefaultValue{Value: value, ValueSet: true}, nil
	}
	if strings.Count(clock, ":") == 1 {
		// SQL Server reads an ISO 8601 moment with its seconds alone.
		clock += ":00"
	}
	literal := &ast.DefaultValue{Value: date + separator + clock + zone, ValueSet: true}
	if described.Literals.TimestampPrefix == "" {
		return literal, nil
	}
	if zone != "" {
		zone = " " + zone
	}
	// The engine reads bare text through a session format, so the value is
	// written as the standard's typed literal.
	switch {
	case date == "":
		return nil, fmt.Errorf("%s %s sets defaultValueDate to the time %q, which %s has no literal for",
			change.display, change.attrs["name"], value, dialect)
	case clock == "":
		return &ast.DefaultValue{Expression: "DATE '" + date + "'"}, nil
	default:
		return &ast.DefaultValue{Expression: described.Literals.TimestampPrefix + "'" + date + " " + clock + zone + "'"}, nil
	}
}

// liquibaseZoneOffset writes the zone of a date as every engine reads it, with a
// colon: Z is +00:00 and +0200 is +02:00.
func liquibaseZoneOffset(zone string) string {
	switch {
	case zone == "Z":
		return "+00:00"
	case strings.Contains(zone, ":"):
		return zone
	default:
		return zone[:3] + ":" + zone[3:]
	}
}

// liquibaseMomentTypes are the standard types that hold a date, a time or both.
var liquibaseMomentTypes = []string{
	"date", "time", "timetz", "datetime", "datetime2", "smalldatetime", "timestamp", "timestamptz", "timestampltz",
}

// liquibaseBareDefault is the default for a value that is neither the number nor
// the date its attribute is for. Liquibase writes such a value into the statement
// as it stands. One that cannot begin an expression is refused: 01/02/2024 would
// become a division, and 20240102 a number.
func liquibaseBareDefault(dialect string, change liquibaseChange, key, value string) (*ast.DefaultValue, error) {
	if !liquibaseExpressionStart.MatchString(value) || strings.HasPrefix(strings.ToUpper(value), "GENERATED_") {
		return nil, fmt.Errorf("%s %s sets %s to %q, which is neither a value of that kind nor an expression",
			change.display, change.attrs["name"], key, value)
	}
	return liquibaseExpressionDefault(dialect, change, key, value)
}

var liquibaseExpressionStart = regexp.MustCompile(`^[A-Za-z_"(]`)

// liquibaseOnUpdate matches an ON UPDATE clause after an expression.
var liquibaseOnUpdate = regexp.MustCompile(`(?is)^[^']*\sON\s+UPDATE\s`)

// liquibaseExpressionDefault is the default for an expression. Liquibase drops an
// ON UPDATE clause from it for an engine without one, and the column then keeps its
// first value where the changelog says it changes, so the clause is refused.
func liquibaseExpressionDefault(dialect string, change liquibaseChange, key, value string) (*ast.DefaultValue, error) {
	if described, _ := platform.Lookup(dialect); !described.Conversion.DefaultOnUpdate && liquibaseOnUpdate.MatchString(value) {
		return nil, fmt.Errorf("%s %s sets %s to %q, and %s has no ON UPDATE for a column; "+
			"write a trigger, or leave the clause out", change.display, change.attrs["name"], key, value, dialect)
	}
	return &ast.DefaultValue{Expression: value}, nil
}

// liquibaseTextDefault is the default for a defaultValue attribute. It is text,
// with the exceptions Liquibase makes: the word NULL on any column, a function
// call on a column whose type holds no text, and on a timestamp column the words
// the dialect reads as the current time.
//
// A renderer takes a value in quotes for a literal that is already written. In a
// changelog the quotes on a character column are part of the text, so the literal
// is written here.
func liquibaseTextDefault(dialect, standard, value string) *ast.DefaultValue {
	described, _ := platform.Lookup(dialect)
	switch {
	case strings.EqualFold(value, "null"):
		return &ast.DefaultValue{Expression: "NULL"}
	case slices.Contains(liquibaseCallTypes, standard) && liquibaseFunctionCall.MatchString(value),
		slices.Contains(liquibaseTimestampTypes, standard) &&
			slices.Contains(described.Conversion.CurrentTimeWords, strings.ToUpper(value)):
		return &ast.DefaultValue{Expression: value}
	case slices.Contains(liquibaseTextTypes, standard):
		if described.Literals.BackslashEscapes {
			value = strings.ReplaceAll(value, `\`, `\\`)
		}
		value = "'" + strings.ReplaceAll(value, "'", "''") + "'"
	}
	return &ast.DefaultValue{Value: value, ValueSet: true}
}

// liquibaseTextTypes are the standard types on which Liquibase 5.0.4 writes the
// quotes of a defaultValue as part of the text. On one of liquibaseLargeTextTypes
// it takes them for the quotes of the literal.
var (
	liquibaseTextTypes      = []string{"char", "nchar", "varchar", "nvarchar"}
	liquibaseLargeTextTypes = []string{"text", "tinytext", "mediumtext", "clob", "nclob"}
)

// liquibaseTimestampTypes are the standard types that hold a date and a time.
var liquibaseTimestampTypes = []string{
	"datetime", "datetime2", "smalldatetime", "timestamp", "timestamptz", "timestampltz",
}

// liquibaseCallTypes are the standard types on which Liquibase 5.0.4 writes a
// defaultValue such as now() as a function call. On date, time and every type
// that holds text or bytes it writes the same value as text.
var liquibaseCallTypes = []string{
	"bigint", "int", "mediumint", "smallint", "tinyint", "decimal", "numeric", "currency", "smallmoney",
	"double", "float", "real", "datetime", "datetime2", "smalldatetime", "timestamp", "timestamptz", "timestampltz", "uuid",
}

var liquibaseFunctionCall = regexp.MustCompile(`(?s)^[A-Za-z_][\w.]*\s*\(.*\)$`)
