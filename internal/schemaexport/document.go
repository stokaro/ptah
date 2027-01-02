package schemaexport

import (
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableref"
)

// ResolveReferenceTable keeps document links and diagrams on the same table.
// A bare name prefers the current schema, then a unique match.
func ResolveReferenceTable(
	tables []schemamodel.Table,
	tableNames map[string]struct{},
	current schemamodel.Table,
	foreign string,
) string {
	refTable := strings.TrimSpace(foreign)
	if table, _, ok := strings.Cut(refTable, "("); ok {
		refTable = strings.TrimSpace(table)
	}
	if refTable == "" {
		return ""
	}
	ref, ok := tableref.Parse(refTable)
	if !ok {
		return ""
	}
	if ref.Qualified {
		qualified := schemamodel.QualifyTableName(ref.Schema, ref.Name)
		if _, exists := tableNames[qualified]; exists {
			return qualified
		}
		return ""
	}
	qualified := schemamodel.QualifyTableName(current.Schema, ref.Name)
	if _, ok := tableNames[qualified]; ok {
		return qualified
	}
	var match string
	for _, table := range tables {
		if table.Name != ref.Name {
			continue
		}
		if match != "" {
			return ""
		}
		match = table.QualifiedName()
	}
	return match
}

// DocumentColumns returns the columns a document or a diagram of db shows: the
// declared ones, the embedded ones expanded, and the ones a partition takes from
// its parent. The parent is looked up in db itself, so a selection that leaves
// the parent out does not empty its partitions.
func DocumentColumns(db *schemamodel.Database) []schemamodel.Field {
	return schemamodel.WithParentColumns(db.Tables, schemamodel.ProcessEmbeddedFields(db.EmbeddedFields, db.Fields))
}

// DocumentPrimaryKey returns the primary-key columns of a table whose columns
// are fields, a part of what [DocumentColumns] returned. A table that declares
// no key has the key of the nearest parent it takes its columns from.
func DocumentPrimaryKey(tables []schemamodel.Table, table schemamodel.Table, fields []schemamodel.Field) map[string]bool {
	key := PrimaryKeySet(table, fields)
	if len(key) > 0 {
		return key
	}
	ancestors, _ := schemamodel.FacetAncestors(tables, table)
	for _, ancestor := range ancestors {
		for _, name := range ancestor.PrimaryKey {
			if slices.ContainsFunc(fields, func(field schemamodel.Field) bool { return field.Name == name }) {
				key[name] = true
			}
		}
		if len(key) > 0 {
			break
		}
	}
	return key
}

// DocumentConstraints collects the table and column declarations that need
// their own lines in a Markdown or HTML reference.
func DocumentConstraints(db *schemamodel.Database, table schemamodel.Table) []string {
	var lines []string
	for _, expr := range table.Checks {
		lines = append(lines, "CHECK ("+expr+")")
	}
	for _, field := range FieldsFor(db, table) {
		if field.Check != "" {
			lines = append(lines, strings.TrimSpace(field.CheckName+" CHECK ("+field.Check+")"))
		}
		if field.GeneratedExpression != "" {
			lines = append(lines, field.Name+" GENERATED ALWAYS AS ("+field.GeneratedExpression+")")
		}
		if field.UniqueExpr != "" {
			lines = append(lines, "UNIQUE ("+field.UniqueExpr+")")
		}
	}
	for _, constraint := range db.Constraints {
		if !schemaprep.ConstraintBelongsToTable(constraint, table) {
			continue
		}
		lines = append(lines, describeConstraint(constraint))
	}
	for _, assumption := range table.Assumptions {
		lines = append(lines, assumption.Name+" ASSUME ("+assumption.Expression+")")
	}
	return lines
}

func describeConstraint(c schemamodel.Constraint) string {
	kind := strings.ToUpper(c.Type)
	subject := strings.Join(c.Columns, ", ")
	if kind == "CHECK" {
		subject = c.CheckExpression
	}
	line := strings.TrimSpace(c.Name+" "+kind) + " (" + subject + ")"
	if c.ForeignTable != "" {
		line += " REFERENCES " + c.ForeignTable + " (" + strings.Join(c.ForeignColumnsOrDefault(), ", ") + ")"
		if c.OnDelete != "" {
			line += " ON DELETE " + c.OnDelete
		}
		if c.OnUpdate != "" {
			line += " ON UPDATE " + c.OnUpdate
		}
	}
	return line
}

// DocumentIndexColumns includes the predicate that limits the index to a subset of rows.
func DocumentIndexColumns(index schemamodel.Index) string {
	columns := strings.Join(index.Fields, ", ")
	if index.Condition != "" {
		columns += " WHERE " + index.Condition
	}
	return columns
}
