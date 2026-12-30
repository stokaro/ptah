package sqlschema

import (
	"slices"

	"ptah.run/core/schemaext"
)

// A period and a table type refer to columns in the spelling of the SQL
// file. Strip delimiters at the same boundary as ordinary table columns.
func normalizedTableMode(dialect string, mode *schemaext.TableMode) *schemaext.TableMode {
	if mode == nil || mode.Period == nil {
		return mode
	}
	result, period := *mode, *mode.Period
	period.Start = identifierPart(dialect, period.Start)
	period.End = identifierPart(dialect, period.End)
	result.Period = &period
	return &result
}

func normalizedTableType(dialect string, definition schemaext.SQLServerType) schemaext.SQLServerType {
	definition.Columns = slices.Clone(definition.Columns)
	for i, c := range definition.Columns {
		definition.Columns[i].Name = identifierPart(dialect, c.Name)
	}
	definition.PrimaryKey = normalizeSQLIdentifiers(dialect, definition.PrimaryKey)
	return definition
}
