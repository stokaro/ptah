package dbmlrender

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// enums renders one block per enum type, sorted by (schema, name).
func (b *builder) enums() []string {
	enums := slices.Clone(b.db.Enums)
	sort.Slice(enums, func(i, j int) bool {
		if enums[i].Schema != enums[j].Schema {
			return enums[i].Schema < enums[j].Schema
		}
		return enums[i].Name < enums[j].Name
	})
	blocks := make([]string, 0, len(enums))
	for _, enum := range enums {
		var out strings.Builder
		fmt.Fprintf(&out, "Enum %s {\n", qualified(enum.Schema, enum.Name))
		for _, value := range enum.Values {
			fmt.Fprintf(&out, "  %s\n", quote(value))
		}
		out.WriteString("}")
		blocks = append(blocks, out.String())
	}
	return blocks
}

// tables renders one block per table, sorted by (schema, name).
//
// Columns keep declaration order. The schema states it, and a renderer that
// sorted them would be rewriting the schema rather than writing it down.
func (b *builder) tables() []string {
	tables := b.selected()
	blocks := make([]string, 0, len(tables))
	for _, table := range tables {
		var out strings.Builder
		fields := b.fieldsOf(table)
		key := primaryKeyOf(table, fields)
		unique := make(map[string]bool)
		for _, constraint := range b.constraintsOf(table, constraintUnique) {
			if column := inlineUniqueColumn(table, constraint); column != "" {
				unique[column] = true
			}
		}
		fmt.Fprintf(&out, "Table %s {\n", qualified(table.Schema, table.Name))
		for _, field := range fields {
			field.Unique = field.Collate == "" && (field.Unique || unique[field.Name])
			fmt.Fprintf(&out, "  %s\n", column(field, key, b.opts.Target))
		}
		if indexes := b.indexesOf(table, key, b.collatedColumns(fields)); len(indexes) > 0 {
			out.WriteString("\n  Indexes {\n")
			for _, line := range indexes {
				fmt.Fprintf(&out, "    %s\n", line)
			}
			out.WriteString("  }\n")
		}
		if checks := b.checksOf(table); len(checks) > 0 {
			out.WriteString("\n  Checks {\n")
			for _, line := range checks {
				fmt.Fprintf(&out, "    %s\n", line)
			}
			out.WriteString("  }\n")
		}
		if table.Comment != "" {
			fmt.Fprintf(&out, "\n  Note: %s\n", quoteNote(table.Comment))
		}
		out.WriteString("}")
		blocks = append(blocks, out.String())
	}
	return blocks
}

// selected is the tables this render covers, sorted by identity.
func (b *builder) selected() []schemamodel.Table {
	tables := make([]schemamodel.Table, 0, len(b.db.Tables))
	for _, table := range b.db.Tables {
		if !b.covers(table.Name) {
			continue
		}
		tables = append(tables, table)
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].Schema != tables[j].Schema {
			return tables[i].Schema < tables[j].Schema
		}
		return tables[i].Name < tables[j].Name
	})
	return tables
}

// covers applies the include and exclude lists. Exclude wins, so a name in both
// is excluded rather than resolved by list order.
func (b *builder) covers(name string) bool {
	if slices.Contains(b.opts.ExcludeTables, name) {
		return false
	}
	if len(b.opts.IncludeTables) == 0 {
		return true
	}
	return slices.Contains(b.opts.IncludeTables, name)
}

// fieldsOf is the table's columns, in declaration order.
func (b *builder) fieldsOf(table schemamodel.Table) []schemamodel.Field {
	fields := make([]schemamodel.Field, 0, 8)
	for _, field := range b.db.Fields {
		if field.StructName != table.StructName {
			continue
		}
		fields = append(fields, field)
	}
	return fields
}

// column renders one column line with its settings. key says whether the
// table's primary key is written on its column or in Indexes.
func column(field schemamodel.Field, key primaryKey, dialect string) string {
	line := fmt.Sprintf("%s %s", quote(field.Name), columnType(field))
	settings := columnSettings(field, key, dialect)
	if len(settings) == 0 {
		return line
	}
	return line + " [" + strings.Join(settings, ", ") + "]"
}

// columnType quotes an enum name, and a type DBML does not read back whole
// without quotes. A type may include a schema, spaces, quoted arguments or
// nested types. A bare type ends at a dot or its first closing parenthesis, so
// LowCardinality(Nullable(String)) written bare is a document no reader takes.
func columnType(field schemamodel.Field) string {
	if len(field.Enum) > 0 || strings.ContainsAny(field.Type, ". \t\r\n'`\"") || strings.Count(field.Type, "(") > 1 {
		return quote(field.Type)
	}
	return field.Type
}

// columnSettings is the bracketed list, in a fixed order so the same column
// always renders the same way.
func columnSettings(field schemamodel.Field, key primaryKey, dialect string) []string {
	settings := make([]string, 0, 7)
	if field.Primary && key.onColumn {
		settings = append(settings, "pk")
	}
	if field.AutoInc {
		settings = append(settings, "increment")
	}
	if field.Unique {
		settings = append(settings, "unique")
	}
	if !field.Nullable {
		settings = append(settings, "not null")
	}
	if def, ok := defaultSetting(field, dialect); ok {
		settings = append(settings, def)
	}
	if field.Check != "" && expressible(field.Check) {
		settings = append(settings, "check: `"+field.Check+"`")
	}
	if field.Comment != "" {
		settings = append(settings, "note: "+quoteNote(field.Comment))
	}
	return settings
}

// defaultSetting keeps a literal default and an expression default apart.
//
// DBML spells an expression in backticks and a literal in quotes, and the
// difference is not cosmetic: `default: 'now()'` is the six-character string,
// and `default: `now()“ is the call. A renderer that emitted one for the other
// would change what the column does.
func defaultSetting(field schemamodel.Field, dialect string) (string, bool) {
	if field.DefaultExpr != "" && expressible(field.DefaultExpr) {
		return "default: `" + field.DefaultExpr + "`", true
	}
	if field.DefaultSet || field.Default != "" {
		value := field.Default
		if strings.HasPrefix(value, "'") {
			if decoded, ok := lexer.StringValue(value, dialectlexer.Options(dialect)); ok {
				value = decoded
			}
		}
		return "default: " + quoteNote(value), true
	}
	return "", false
}

// indexesOf renders the table's Indexes entries: the primary key first when
// it is not on a column, then its indexes and UNIQUE constraints sorted.
//
// A UNIQUE constraint is written as a unique index, which is the only way
// DBML says a rule over more than one column is unique.
func (b *builder) indexesOf(table schemamodel.Table, key primaryKey, collated columnCollations) []string {
	lines := make([]string, 0, 4)
	for _, index := range b.indexes[table.QualifiedName()] {
		columns, _, safe := indexColumns(index, collated)
		if safe {
			lines = append(lines, indexLine(index, columns))
		}
	}
	for _, constraint := range b.constraintsOf(table, constraintUnique) {
		if inlineUniqueColumn(table, constraint) == "" && !hasCollation(constraint.Columns, collated) {
			lines = append(lines, uniqueLine(constraint))
		}
	}
	sort.Strings(lines)
	if line, ok := key.line(); ok {
		lines = append([]string{line}, lines...)
	}
	return lines
}

// indexLine renders one index entry.
func indexLine(index schemamodel.Index, columns []string) string {
	settings := make([]string, 0, 3)
	if index.Unique {
		settings = append(settings, "unique")
	}
	if index.Type != "" {
		settings = append(settings, "type: "+strings.ToLower(index.Type))
	}
	if index.Name != "" {
		settings = append(settings, "name: "+quote(index.Name))
	}
	line := "(" + strings.Join(columns, ", ") + ")"
	if len(settings) == 0 {
		return line
	}
	return line + " [" + strings.Join(settings, ", ") + "]"
}

// indexColumns makes one decision for the document and its warnings.
// Dropping a predicate could extend a unique constraint to every row.
// Changing a key's equality rules could also reject legitimate rows.
func indexColumns(index schemamodel.Index, collated columnCollations) (columns, losses []string, safe bool) {
	safe = true
	if index.Unique && needsCollation(index, collated) {
		losses = append(losses, uniqueCollationLoss)
		safe = false
	}
	if index.Condition != "" {
		safe = false
		losses = append(losses, "indexes with predicates")
	}
	if index.NullsDistinct != nil {
		clause := "NULLS DISTINCT"
		if !*index.NullsDistinct {
			clause = "NULLS NOT DISTINCT"
		}
		losses = append(losses, clause+" on indexes")
	}
	if len(index.Parts) == 0 {
		for _, field := range index.Fields {
			if field == "" {
				safe = false
				losses = append(losses, "index keys without a name or expression")
				continue
			}
			columns = append(columns, quote(field))
		}
		return columns, losses, safe && len(columns) > 0
	}
	for _, part := range index.Parts {
		losses = appendPartLosses(losses, part)
		if index.Unique && (part.Operator != "" || part.Prefix != "" || part.Collation != "") {
			safe = false
		}
		switch {
		case part.Expr != "" && expressible(part.Expr):
			columns = append(columns, "`"+part.Expr+"`")
		case part.Expr != "":
			safe = false
			losses = append(losses, "index expressions DBML cannot quote")
		case part.Name != "":
			columns = append(columns, quote(part.Name))
		default:
			safe = false
			losses = append(losses, "index keys without a name or expression")
		}
	}
	return columns, losses, safe && len(columns) > 0
}

func appendPartLosses(losses []string, part schemamodel.IndexPart) []string {
	if part.Desc || part.NullsOrder != "" {
		losses = append(losses, "index sort order")
	}
	if part.Operator != "" {
		losses = append(losses, "index operator classes")
	}
	if part.Prefix != "" {
		losses = append(losses, "index prefix lengths")
	}
	return losses
}

const uniqueCollationLoss = "unique keys that depend on column collations"

type columnCollations struct {
	names map[string]bool
	key   func(string) string
}

func (b *builder) collatedColumns(fields []schemamodel.Field) columnCollations {
	collated := columnCollations{names: make(map[string]bool), key: identifier.ForDialect(b.opts.Target).ColumnIdentityKey}
	for _, field := range fields {
		if field.Collate != "" {
			collated.names[collated.key(field.Name)] = true
		}
	}
	return collated
}

func hasCollation(columns []string, collated columnCollations) bool {
	return slices.ContainsFunc(columns, func(name string) bool { return collated.names[collated.key(name)] })
}

// DBML cannot preserve which strings compare equal. An expression can
// inherit the collation of any column it reads, even without a COLLATE clause.
func needsCollation(index schemamodel.Index, collated columnCollations) bool {
	if len(collated.names) == 0 {
		return false
	}
	if len(index.Parts) == 0 {
		return hasCollation(index.Fields, collated)
	}
	return slices.ContainsFunc(index.Parts, func(part schemamodel.IndexPart) bool {
		return part.Expr != "" || collated.names[collated.key(part.Name)]
	})
}
