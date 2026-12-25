package importer

import (
	"fmt"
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
		return &ast.DefaultValue{Expression: value}, nil
	case "defaultValueBoolean":
		flag, err := liquibaseBool(change.display, set[0], value)
		if err != nil {
			return nil, err
		}
		return &ast.DefaultValue{Value: fmt.Sprint(flag), ValueSet: true}, nil
	case "defaultValueNumeric":
		value = strings.TrimSpace(value)
		if liquibaseNumber.MatchString(value) {
			return &ast.DefaultValue{Value: value, ValueSet: true}, nil
		}
		return liquibaseDefaultExpression(change, set[0], value)
	case "defaultValueDate":
		value = strings.TrimSpace(value)
		if match := liquibaseDate.FindStringSubmatch(value); match != nil {
			return liquibaseDateDefault(dialect, standard, change, match)
		}
		return liquibaseDefaultExpression(change, set[0], value)
	default:
		return liquibaseTextDefault(standard, value), nil
	}
}

// liquibaseNumber matches a number as SQL writes one.
var liquibaseNumber = regexp.MustCompile(`^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$`)

// liquibaseDate matches an ISO 8601 date with or without a time, or a time
// alone. It captures the date, then the time and zone of each form.
var liquibaseDate = regexp.MustCompile(
	`^(?:(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}:\d{2}(?:\.\d+)?)(Z|[+-]\d{2}:?\d{2})?)?` +
		`|(\d{2}:\d{2}:\d{2}(?:\.\d+)?)(Z|[+-]\d{2}:?\d{2})?)$`)

// liquibaseDateDefault is the default for the date or time match holds.
//
// A value with a zone is refused: Liquibase converts it to the zone of the
// machine it runs on, which the changelog does not say.
func liquibaseDateDefault(dialect, standard string, change liquibaseChange, match []string) (*ast.DefaultValue, error) {
	value, date, clock, zone := match[0], match[1], match[2]+match[4], match[3]+match[5]
	if zone != "" {
		return nil, fmt.Errorf("%s %s sets defaultValueDate to %q, which has a time zone; "+
			"Liquibase converts it to the zone of the machine it runs on, so write the converted value without a zone",
			change.display, change.attrs["name"], value)
	}
	literal := &ast.DefaultValue{Value: value, ValueSet: true}
	described, _ := platform.Lookup(dialect)
	if described.Literals.TimestampPrefix == "" || !slices.Contains(liquibaseMomentTypes, standard) {
		return literal, nil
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
		return &ast.DefaultValue{Expression: described.Literals.TimestampPrefix + "'" + date + " " + clock + "'"}, nil
	}
}

// liquibaseMomentTypes are the standard types that hold a date, a time or both.
var liquibaseMomentTypes = []string{
	"date", "time", "timetz", "datetime", "datetime2", "smalldatetime", "timestamp", "timestamptz",
}

// liquibaseDefaultExpression is the default for a value that is neither the
// number nor the date its attribute is for. Liquibase writes such a value into
// the statement as it stands. One that cannot begin an expression is refused:
// 01/02/2024 would become a division, and 20240102 a number.
func liquibaseDefaultExpression(change liquibaseChange, key, value string) (*ast.DefaultValue, error) {
	if !liquibaseExpressionStart.MatchString(value) || strings.HasPrefix(strings.ToUpper(value), "GENERATED_") {
		return nil, fmt.Errorf("%s %s sets %s to %q, which is neither a value of that kind nor an expression",
			change.display, change.attrs["name"], key, value)
	}
	return &ast.DefaultValue{Expression: value}, nil
}

var liquibaseExpressionStart = regexp.MustCompile(`^[A-Za-z_"(]`)

// liquibaseTextDefault is the default for a defaultValue attribute. It is text,
// with the two exceptions Liquibase makes: the word NULL on any column, and a
// function call on a column whose type holds no text.
func liquibaseTextDefault(standard, value string) *ast.DefaultValue {
	if strings.EqualFold(value, "null") {
		return &ast.DefaultValue{Expression: "NULL"}
	}
	if slices.Contains(liquibaseCallTypes, standard) && liquibaseFunctionCall.MatchString(value) {
		return &ast.DefaultValue{Expression: value}
	}
	return &ast.DefaultValue{Value: value, ValueSet: true}
}

// liquibaseCallTypes are the standard types on which Liquibase 5.0.4 writes a
// defaultValue such as now() as a function call. On date, time and every type
// that holds text or bytes it writes the same value as text.
var liquibaseCallTypes = []string{
	"bigint", "int", "mediumint", "smallint", "tinyint", "decimal", "numeric", "currency", "smallmoney",
	"double", "float", "real", "datetime", "datetime2", "smalldatetime", "timestamp", "timestamptz", "uuid",
}

var liquibaseFunctionCall = regexp.MustCompile(`(?s)^[A-Za-z_][\w.]*\s*\(.*\)$`)
