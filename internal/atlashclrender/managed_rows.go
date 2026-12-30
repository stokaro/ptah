package atlashclrender

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"ptah.run/core/schemamodel"
)

// Standalone HCL carries typed inline literals. An artifact uses its
// managed-data layer for all tables and supplies a file reference instead.
func (r *renderer) renderInlineRows(rows []schemamodel.ManagedRow) error {
	if rows == nil {
		return errors.New("data requires file or rows")
	}
	if len(rows) == 0 {
		r.rawAttr(1, "rows", "[]")
		return nil
	}
	r.line("  rows = [")
	for i, row := range rows {
		if len(row) == 0 {
			return fmt.Errorf("row %d has no columns", i+1)
		}
		fields := make([]string, 0, len(row))
		for _, name := range sortedMapKeys(row) {
			literal, ok := managedLiteral(row[name])
			if !ok {
				return fmt.Errorf("row %d column %q has no HCL scalar representation", i+1, name)
			}
			fields = append(fields, quote(name)+" = "+literal)
		}
		r.linef("    { %s },", strings.Join(fields, ", "))
	}
	r.line("  ]")
	return nil
}

// Numeric text goes directly into an expression, so accept only HCL numbers.
var managedNumber = regexp.MustCompile("^-?[0-9]+([.][0-9]+)?([Ee][+-]?[0-9]+)?$")

func managedLiteral(value schemamodel.ManagedValue) (string, bool) {
	if value.Null {
		return "null", true
	}
	switch value.Tag {
	case "str":
		return quote(value.Text), true
	case "bool":
		return value.Text, value.Text == "true" || value.Text == "false"
	case "int", "float":
		return value.Text, managedNumber.MatchString(value.Text)
	default:
		return "", false
	}
}
