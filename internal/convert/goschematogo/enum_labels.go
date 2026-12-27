package goschematogo

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

func validateEnumLabels(enums []schemamodel.Enum) error {
	for _, enum := range enums {
		for _, label := range enum.Values {
			if label == "" || label != strings.TrimSpace(label) || strings.Contains(label, ",") {
				return fmt.Errorf("%w: enum %s label %q cannot be represented in a Go values list",
					ptaherr.ErrUnsupportedFeature, tableref.Canonical(enum.Schema, enum.Name), label)
			}
		}
	}
	return nil
}
