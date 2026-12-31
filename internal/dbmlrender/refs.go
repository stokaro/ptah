package dbmlrender

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// references renders one Ref per foreign key, sorted by the line itself so the
// order is a property of the content rather than of the schema's field order.
//
// A key is carried either by its column, as `Foreign`, or by the table, as a
// FOREIGN KEY constraint: a composite key always, and a key over one column
// when that column carries another one already. Both are written, so a table
// with two keys over one column keeps both (stokaro/ptah#3917).
//
// A key to a table the filter leaves out is returned in filtered instead, as
// the text of its warning.
func (b *builder) references() (lines, filtered []string) {
	tables := b.selected()
	byStruct := make(map[string]schemamodel.Table, len(tables))
	for _, table := range tables {
		byStruct[table.StructName] = table
	}

	lines = make([]string, 0, 4)
	add := func(key foreignKey) {
		target, declared := b.scope.declared(key.table, key.target)
		if !declared {
			target.Schema, target.Name = splitQualified(key.target)
		}
		if declared && b.scope.leftOut[target.QualifiedName()] {
			filtered = append(filtered, filteredReference(key, target))
			return
		}
		lines = append(lines, b.referenceLine(key, target))
	}
	for _, field := range b.db.Fields {
		table, known := byStruct[field.StructName]
		if !known || field.Foreign == "" {
			continue
		}
		if key, ok := columnKey(table, field); ok {
			add(key)
		}
	}
	for _, table := range tables {
		for _, constraint := range b.constraintsOf(table, constraintForeignKey) {
			if key, ok := constraintKey(table, constraint); ok {
				add(key)
			}
		}
	}
	sort.Strings(lines)
	sort.Strings(filtered)
	return lines, filtered
}

// foreignKey is one foreign key of table, with its target as the key spells it.
type foreignKey struct {
	table              schemamodel.Table
	name               string
	columns            []string
	target             string
	targetColumns      []string
	onDelete, onUpdate string
}

// filteredReference names a foreign key and the table it points to. A key
// without a name is named by its columns.
func filteredReference(key foreignKey, target schemamodel.Table) string {
	named := "foreign key on " + strings.Join(key.columns, ", ")
	if key.name != "" {
		named = "foreign key " + key.name
	}
	return fmt.Sprintf("%s of table %s references table %s", named, key.table.QualifiedName(), target.QualifiedName())
}

// columnKey is the foreign key a column declares, and false when the declaration
// names no target it can read.
//
// A foreign key is written `table(column)`, optionally schema-qualified. A
// declaration this cannot parse is skipped rather than guessed at: emitting a
// Ref to a target nobody named would put a relationship in the diagram that the
// database does not have.
func columnKey(table schemamodel.Table, field schemamodel.Field) (foreignKey, bool) {
	target, column, ok := parseForeign(field.Foreign)
	return foreignKey{
		table: table, name: field.ForeignKeyName, columns: []string{field.Name},
		target: target, targetColumns: []string{column}, onDelete: field.OnDelete, onUpdate: field.OnUpdate,
	}, ok
}

// constraintKey is the foreign key a FOREIGN KEY constraint declares, and false
// when it does not name columns on both sides, in equal number.
func constraintKey(table schemamodel.Table, constraint schemamodel.Constraint) (foreignKey, bool) {
	key := foreignKey{
		table: table, name: constraint.Name, columns: constraint.Columns,
		target: strings.TrimSpace(constraint.ForeignTable), targetColumns: constraint.ForeignColumnsOrDefault(),
		onDelete: constraint.OnDelete, onUpdate: constraint.OnUpdate,
	}
	return key, len(key.columns) > 0 && len(key.targetColumns) == len(key.columns) && key.target != ""
}

// referenceLine writes one `Ref`. One column on each side is written
// `table.column`; more are written `table.(a, b)`, DBML's composite form.
//
// The target is written by the names of its declaration, since a reader of the
// document finds a table and a column by their exact spelling. A target nothing
// declares has the names the key spells.
func (b *builder) referenceLine(key foreignKey, target schemamodel.Table) string {
	label := ":"
	if key.name != "" {
		label = " " + quote(key.name) + ":"
	}
	line := fmt.Sprintf("Ref%s %s.%s > %s.%s", label,
		qualified(key.table.Schema, key.table.Name), endpointColumns(b.declaredColumns(key.table, key.columns)),
		qualified(target.Schema, target.Name), endpointColumns(b.declaredColumns(target, key.targetColumns)))

	settings := make([]string, 0, 2)
	if action := strings.ToLower(strings.TrimSpace(key.onDelete)); action != "" {
		settings = append(settings, "delete: "+action)
	}
	if action := strings.ToLower(strings.TrimSpace(key.onUpdate)); action != "" {
		settings = append(settings, "update: "+action)
	}
	if len(settings) == 0 {
		return line
	}
	return line + " [" + strings.Join(settings, ", ") + "]"
}

// declaredColumns spells columns as table declares them, where the target reads
// both spellings as one name.
func (b *builder) declaredColumns(table schemamodel.Table, columns []string) []string {
	same := identifier.ForDialect(b.opts.Target).ColumnIdentityKey
	fields := b.fieldsOf(table)
	spelled := slices.Clone(columns)
	for i, column := range columns {
		if slices.ContainsFunc(fields, func(field schemamodel.Field) bool { return field.Name == column }) {
			continue
		}
		if at := slices.IndexFunc(fields, func(field schemamodel.Field) bool { return same(field.Name) == same(column) }); at >= 0 {
			spelled[i] = fields[at].Name
		}
	}
	return spelled
}

func endpointColumns(columns []string) string {
	if len(columns) == 1 {
		return quote(columns[0])
	}
	return columnList(columns)
}

// parseForeign reads the `table(column)` spelling a foreign key declaration
// uses.
func parseForeign(declaration string) (table, column string, ok bool) {
	trimmed := strings.TrimSpace(declaration)
	open := strings.Index(trimmed, "(")
	if open <= 0 || !strings.HasSuffix(trimmed, ")") {
		return "", "", false
	}
	table = strings.TrimSpace(trimmed[:open])
	column = strings.TrimSpace(trimmed[open+1 : len(trimmed)-1])
	if table == "" || column == "" {
		return "", "", false
	}
	return table, column, true
}

// splitQualified separates a `schema.table` spelling, leaving a bare name in
// the default schema.
func splitQualified(name string) (schema, table string) {
	if parsed, ok := tableref.Parse(name); ok {
		return parsed.Schema, parsed.Name
	}
	return "", name
}
