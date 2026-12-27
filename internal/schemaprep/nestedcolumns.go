package schemaprep

import (
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chtype"
)

// NestedColumnsApart returns desired with each Nested column a database holds
// in parts replaced by the columns a server that splits one stores for it
// ([descriptor.Comparison.SplitsNestedColumns]): tags Nested(name String,
// value UInt32) becomes tags.name Array(String) and tags.value Array(UInt32),
// in its place. Each part keeps every other value of the field, as the server
// gives each the comment, the default, the codec and the TTL of the column. The
// CHECK of the field is one constraint of the table, so one part alone carries
// it, under the name it has on the whole column. That part is one the database
// holds, because a CHECK on a column the table lacks is planned with the column.
//
// held returns the names of the parts the database holds of a field, and none
// for a column it holds whole or not at all, which stays as it is declared. A
// nil held splits every Nested column. A type and a CHECK that a field
// overrides for dialect are read, and a part states them itself, without the
// override.
//
// desired is never changed. It is returned as it is where nothing is split, and
// a dialect that stores a Nested column whole, or has none, splits nothing. The
// result retains the materialized columns. Discarding the embeddings and their
// source-only fields keeps re-expansion from restoring a whole column in place
// of its parts.
func NestedColumnsApart(desired *schemamodel.Database, dialect string, held func(schemamodel.Field) []string) *schemamodel.Database {
	if desired == nil || !describe(dialect).splitsNestedColumns {
		return desired
	}
	fields := FieldsWithEmbeddedMaterializations(desired)
	embeddedOnly := schemamodel.EmbeddedOnlyFieldOwners(desired)
	split := make([]schemamodel.Field, 0, len(fields))
	apart := false
	for _, field := range fields {
		if embeddedOnly[field.StructName] {
			continue
		}
		parts := nestedParts(desired.Tables, field, dialect, held)
		if parts == nil {
			split = append(split, field)
			continue
		}
		split = append(split, parts...)
		apart = true
	}
	if !apart {
		return desired
	}
	for i := range split {
		split[i].GeneratedFromEmbedded = false
	}
	result := *desired
	result.Fields, result.EmbeddedFields = split, nil
	result.EmbeddedSources = schemamodel.EmbeddedSources{}
	return &result
}

// nestedParts returns the fields that stand for field in the parts held names,
// and nil for a field that stays as it is; see [NestedColumnsApart].
func nestedParts(tables []schemamodel.Table, field schemamodel.Field, dialect string, held func(schemamodel.Field) []string) []schemamodel.Field {
	written := withOverrides(field, dialect)
	elements, nested := chtype.NestedElements(written.Type)
	if !nested {
		return nil
	}
	checked := 0
	if held != nil {
		names := held(field)
		if len(names) == 0 {
			return nil
		}
		checked = max(0, slices.IndexFunc(elements, func(element chtype.Element) bool {
			return slices.Contains(names, NestedColumnName(field.Name, element.Name))
		}))
	}
	if written.Check != "" && written.CheckName == "" {
		written.CheckName, written.CheckNameDerived = DefaultCheckName(tableNameOf(tables, field), field.Name), true
	}
	parts := make([]schemamodel.Field, len(elements))
	for i, element := range elements {
		part := written.Clone()
		part.Name = NestedColumnName(field.Name, element.Name)
		part.Type = "Array(" + element.Type + ")"
		keepPartValues(&part, dialect)
		if i != checked {
			part.Check, part.CheckName, part.CheckNameDerived = "", "", false
		}
		parts[i] = part
	}
	return parts
}

// keepPartValues removes from part, a clone of a Nested column, the overrides
// that state the type and the CHECK of the whole column. A later reader of the
// overrides would put them back in place of the ones the part has.
func keepPartValues(part *schemamodel.Field, dialect string) {
	group, _ := PlatformOverrideGroup(part.Overrides, dialect)
	for _, key := range []string{"type", "check", "check_name"} {
		delete(group, key)
	}
}

func tableNameOf(tables []schemamodel.Table, field schemamodel.Field) string {
	for _, table := range tables {
		if table.StructName == field.StructName {
			return table.Name
		}
	}
	return field.StructName
}

// ReadableColumns returns the names a statement can read the columns of fields
// by on dialect, in the order of fields: the name of each column and, for a
// Nested column on a server that splits one, the names of its parts too. The
// overrides of a field for dialect are applied.
func ReadableColumns(fields []schemamodel.Field, dialect string) []string {
	names := make([]string, 0, len(fields))
	for _, field := range FieldsWithOverrides(fields, dialect) {
		names = append(names, field.Name)
		names = append(names, NestedPartNames(field.Name, field.Type, dialect)...)
	}
	return names
}

// NestedPartNames returns the names of the columns a server of dialect stores for
// a column called column of type typ, and nil where it stores the column under
// its own name.
func NestedPartNames(column, typ, dialect string) []string {
	if !describe(dialect).splitsNestedColumns {
		return nil
	}
	elements, _ := chtype.NestedElements(typ)
	var parts []string
	for _, element := range elements {
		parts = append(parts, NestedColumnName(column, element.Name))
	}
	return parts
}

// NestedColumnHolders returns the names a Nested column can have that a server of
// dialect stores a part of under the name column, the shortest first: a for
// a.b, and a and a.b for a.b.c. A catalog reports the key of an index over one
// part as an expression, `a.b` in quotes, so a quoted name is read first, and
// the name it spells ends the answer. It returns nil for a bare name without a
// dot and for a dialect that splits no such column.
func NestedColumnHolders(column, dialect string) []string {
	if !describe(dialect).splitsNestedColumns {
		return nil
	}
	if strings.HasPrefix(column, "`") {
		if name, single := chcolumn.UnquoteIdentifier(column); single {
			return append(NestedColumnHolders(name, dialect), name)
		}
	}
	var holders []string
	for i, char := range column {
		if char == '.' && i > 0 {
			holders = append(holders, column[:i])
		}
	}
	return holders
}

// NestedColumnName is the name of the column a server stores for an element of
// the Nested column called column.
func NestedColumnName(column, element string) string {
	return column + "." + element
}
