package yamlschema

import (
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/schemamodel"
)

// columnList is the columns a primary key, an index or a constraint names. An
// item of a sequence is a name and keeps its bytes, as the name of the column
// does: " note" and "note" are two columns. In the one-line form "a, b" the
// comma is layout, so its parts lose the space around them. An empty part stays
// in the list, for the reader that refuses one; see [columnList.named].
type columnList []listedColumn

// listedColumn is one item of a [columnList] and the line it stands on.
type listedColumn struct {
	name string
	line int
}

// UnmarshalYAML reads a sequence or a comma-separated scalar, as [stringList]
// does.
func (l *columnList) UnmarshalYAML(value *yaml.Node) error {
	var values stringList
	if err := value.Decode(&values); err != nil {
		return err
	}
	*l = nil
	for i, name := range values {
		column := listedColumn{name: name, line: value.Line}
		if value.Kind == yaml.SequenceNode {
			column.line = value.Content[i].Line
		} else {
			column.name = strings.TrimSpace(name)
		}
		*l = append(*l, column)
	}
	return nil
}

// named returns the columns of l without the items that hold no name: an empty
// one, or one of white space alone.
func (l columnList) named() []string {
	names := make([]string, 0, len(l))
	for _, column := range l.written() {
		names = append(names, column.name)
	}
	return names
}

// written is [columnList.named] with the line of each name.
func (l columnList) written() columnList {
	return slices.DeleteFunc(slices.Clone(l), func(column listedColumn) bool { return strings.TrimSpace(column.name) == "" })
}

// keyLists holds the columns each key of a document names, as the author wrote
// them: tables beside the tables of the model and constraints beside its
// constraints, in the same order.
type keyLists struct {
	tables, constraints []columnList
}

// resolve writes each column a primary key, a UNIQUE or a foreign key of db
// names as its table declares it, and refuses one the table does not declare
// with the line it stands on. A renderer writes a table's key of one column on
// that column, so a key over an unknown name leaves the table without a key,
// and one over several creates a statement the server refuses.
//
// A name that differs from one declared column in letter case alone is that
// column: MySQL, SQLite and SQL Server take it for the same name. Whether a
// name with a dot is a part of a ClickHouse Nested column is the target's to
// say, so one whose first part is a declared column stays as it is. Nothing is
// checked for a table whose columns the document leaves to the database, or for
// a constraint of a table it does not declare.
func (k keyLists) resolve(db *schemamodel.Database) error {
	fields := schemamodel.WithParentColumns(db.Tables, db.Fields)
	for i, written := range k.tables {
		table := db.Tables[i]
		if err := resolveKeyColumns(fields, table, "primary key", written, table.PrimaryKey); err != nil {
			return err
		}
	}
	// The table a constraint names is resolved on a copy: resolving it in the
	// model is the last step of the parse.
	placed := schemamodel.Database{Tables: db.Tables, Constraints: slices.Clone(db.Constraints)}
	schemamodel.NormalizeTableScopedNames(&placed)
	for i, written := range k.constraints {
		constraint := placed.Constraints[i]
		at := slices.IndexFunc(db.Tables, func(table schemamodel.Table) bool { return table.QualifiedName() == constraint.Table })
		if at < 0 || constraint.Type == "CHECK" {
			continue
		}
		what := fmt.Sprintf("%s %q", strings.ToLower(constraint.Type), constraint.Name)
		if err := resolveKeyColumns(fields, db.Tables[at], what, written, db.Constraints[i].Columns); err != nil {
			return err
		}
	}
	return nil
}

// resolveKeyColumns is [keyLists.resolve] for one key of table, called what in
// a refusal. It writes the declared names to columns, the key's list in the
// model, which holds the names of written in the same order.
func resolveKeyColumns(fields []schemamodel.Field, table schemamodel.Table, what string, written columnList, columns []string) error {
	if schemamodel.ColumnsComeFromElsewhere(fields, table) {
		return nil
	}
	var declared []string
	for _, field := range fields {
		if field.StructName == table.StructName {
			declared = append(declared, field.Name)
		}
	}
	for i, column := range written.written() {
		name, found := declaredColumn(declared, column.name)
		if !found {
			return fmt.Errorf("parse YAML schema: line %d: %s: names column %q, which table %q does not declare",
				column.line, what, column.name, table.QualifiedName())
		}
		columns[i] = name
	}
	return nil
}

// declaredColumn returns the declared column name reaches: the one of that
// name, or else the only one that differs from it in letter case alone.
func declaredColumn(declared []string, name string) (string, bool) {
	if slices.Contains(declared, name) {
		return name, true
	}
	var folded []string
	for _, column := range declared {
		if strings.EqualFold(column, name) {
			folded = append(folded, column)
		}
	}
	if len(folded) == 1 {
		return folded[0], true
	}
	if owner, _, dotted := strings.Cut(name, "."); dotted && slices.Contains(declared, owner) {
		return name, true
	}
	return "", false
}
