package yamlschema

import (
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlident"
)

// columnList is the columns a primary key, an index or a constraint names. An
// item of a sequence is a name and keeps its bytes, as the name of the column
// does: " note" and "note" are two columns. In the one-line form "a, b" the
// comma is layout, so its parts lose the space around them. An empty part stays
// in the list, for the reader that refuses one; see [columnList.named].
type columnList []string

// UnmarshalYAML reads a sequence or a comma-separated scalar, as [stringList]
// does.
func (l *columnList) UnmarshalYAML(value *yaml.Node) error {
	var values stringList
	if err := value.Decode(&values); err != nil {
		return err
	}
	if value.Kind == yaml.ScalarNode {
		for i, part := range values {
			values[i] = strings.TrimSpace(part)
		}
	}
	*l = columnList(values)
	return nil
}

// named returns the columns of l without the items that hold no name: an empty
// one, or one of white space alone.
func (l columnList) named() []string {
	names := make([]string, 0, len(l))
	for _, name := range l {
		if strings.TrimSpace(name) != "" {
			names = append(names, name)
		}
	}
	return names
}

// nameKeyColumnsAsDeclared writes each column a primary key, a UNIQUE or a
// foreign key of db names as its table declares it. A name that differs from
// one declared column in letter case alone is that column: MySQL, SQLite and
// SQL Server take it for the same name, and a renderer that writes a key of one
// column on that column would find none; see [sqlident.DeclaredName].
//
// A name that reaches no column stays as it is. The document can be one source
// of several, and another can declare the column, so the check that refuses an
// unknown name reads the merged schema; see
// [ptah.run/internal/schemavalidate.CollectColumnReferenceProblems].
func nameKeyColumnsAsDeclared(db *schemamodel.Database) {
	declared := make(map[string][]string, len(db.Tables))
	for _, field := range schemamodel.WithParentColumns(db.Tables, db.Fields) {
		declared[field.StructName] = append(declared[field.StructName], field.Name)
	}
	for _, table := range db.Tables {
		nameAsDeclared(declared[table.StructName], table.PrimaryKey)
	}
	// The table a constraint names is resolved on a copy: resolving it in the
	// model is the last step of the parse.
	placed := schemamodel.Database{Tables: db.Tables, Constraints: slices.Clone(db.Constraints)}
	schemamodel.NormalizeTableScopedNames(&placed)
	for i, constraint := range placed.Constraints {
		at := slices.IndexFunc(db.Tables, func(table schemamodel.Table) bool { return table.QualifiedName() == constraint.Table })
		if at < 0 {
			continue
		}
		nameAsDeclared(declared[db.Tables[at].StructName], db.Constraints[i].Columns)
	}
}

// nameAsDeclared replaces each of names that reaches a declared column with
// the declared name.
func nameAsDeclared(declared, names []string) {
	for i, name := range names {
		if column, found := sqlident.DeclaredName(declared, name); found {
			names[i] = column
		}
	}
}
