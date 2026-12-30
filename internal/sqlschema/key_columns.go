package sqlschema

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/schemamodel"
)

// Every column a PRIMARY KEY, a UNIQUE, a FOREIGN KEY or an index lists is
// resolved by the dialect's own name rule, [resolveDeclaredName], and recorded
// as its table declares it. The model and everything after the read compare
// those lists with the columns byte for byte, so `PRIMARY KEY (ID)` over a
// column `id` marked no column primary, and the table was created without its
// key (stokaro/ptah#7689). MySQL 8.4 and MariaDB 11.8 name the key after the
// declared column too: `UNIQUE (ID)` over `Id` builds the key `Id`.
//
// A key naming a column the table does not declare is refused, as PostgreSQL
// 16.16 (`column "nope" named in key does not exist`), SQLite and MariaDB
// refuse it.

// keyableColumns lists the columns of table: its own, or for a partition the
// ones it takes from its parent. It is empty where the declarations do not say,
// as for a partition of a table that is not declared.
func keyableColumns(databases []*schemamodel.Database, table schemamodel.Table) []string {
	_, names := tableColumns(databases, table.StructName)
	if len(names) > 0 {
		return names
	}
	var tables []schemamodel.Table
	var fields []schemamodel.Field
	for _, database := range databases {
		tables = append(tables, database.Tables...)
		fields = append(fields, database.Fields...)
	}
	for _, field := range schemamodel.WithParentColumns(tables, fields) {
		if field.StructName == table.StructName {
			names = append(names, field.Name)
		}
	}
	return names
}

// keyColumns lists the columns a key added by the statement may name: the
// table's, and the ones the statement's later operations add or rename to,
// which the server does before it builds the key.
func (t alterTarget) keyColumns() []string {
	var names []string
	if t.document != nil {
		names = t.document.keyColumns(t.databases[0], *t.table)
	} else {
		names = keyableColumns(t.databases, *t.table)
	}
	for _, added := range t.statement.laterColumns {
		if !slices.Contains(names, added) {
			names = append(names, added)
		}
	}
	return names
}

// resolveKeyColumns writes each of columns, in place, as declared holds it.
// The error names the first column declared does not hold. A list of no
// declared columns, which says nothing about the table, keeps every name.
func resolveKeyColumns(statement, key, sourcePlatform string, columns, declared []string) error {
	if len(declared) == 0 {
		return nil
	}
	for i, written := range columns {
		at := resolveDeclaredName(sourcePlatform, written, declared)
		if at < 0 {
			return fmt.Errorf("%s: %s names column %s, which the table does not declare", statement, key, written)
		}
		columns[i] = declared[at]
	}
	return nil
}

// resolvePrimaryKeyColumns resolves the columns of table's primary key and of
// its INCLUDE list. An expression in the key list, such as `lower(v)`, is not a
// column and is refused, except where the key is made of expressions, as on
// ClickHouse; see [declareKeyExpressions].
func resolvePrimaryKeyColumns(statement, sourcePlatform string, table *schemamodel.Table, declared []string) error {
	for _, part := range table.PrimaryKeyParts {
		// A MySQL prefix length is a number; anything else is a call.
		if _, err := strconv.Atoi(part.Prefix); part.Prefix == "" || err == nil {
			continue
		}
		if factsOf(sourcePlatform).keyExpressions {
			declareKeyExpressions(sourcePlatform, table)
			return nil
		}
		return fmt.Errorf("%s: PRIMARY KEY lists %s(%s), which is not a column", statement, part.Name, part.Prefix)
	}
	if err := resolveKeyColumns(statement, "PRIMARY KEY", sourcePlatform, table.PrimaryKey, declared); err != nil {
		return err
	}
	if err := resolveKeyColumns(statement, "PRIMARY KEY INCLUDE", sourcePlatform, table.PrimaryKeyInclude, declared); err != nil {
		return err
	}
	for i := range table.PrimaryKeyParts {
		name := []string{table.PrimaryKeyParts[i].Name}
		if err := resolveKeyColumns(statement, "PRIMARY KEY", sourcePlatform, name, declared); err != nil {
			return err
		}
		table.PrimaryKeyParts[i].Name = name[0]
	}
	return nil
}

// declareKeyExpressions moves a primary key that lists an expression from the
// key columns of table, which hold names only, to the clause that holds
// expressions: PRIMARY KEY where the table states a sorting key, and ORDER BY
// where it states none, since ClickHouse sorts such a table by its primary key.
func declareKeyExpressions(sourcePlatform string, table *schemamodel.Table) {
	parts := make([]string, 0, len(table.PrimaryKeyParts))
	for _, part := range table.PrimaryKeyParts {
		text := keyExpressionName(part.Name)
		if part.Prefix != "" {
			// The parser keeps the argument as the file quotes it.
			text += "(" + part.Prefix + ")"
		}
		parts = append(parts, text)
	}
	if table.Overrides == nil {
		table.Overrides = make(map[string]map[string]string)
	}
	if table.Overrides[sourcePlatform] == nil {
		table.Overrides[sourcePlatform] = make(map[string]string)
	}
	clause := "order_by"
	if table.Overrides[sourcePlatform][clause] != "" {
		clause = "primary_key"
	}
	table.Overrides[sourcePlatform][clause] = "(" + strings.Join(parts, ", ") + ")"
	table.PrimaryKey, table.PrimaryKeyParts = nil, nil
}

// keyExpressionName writes the name of a column or a function inside a key
// expression, in backquotes unless it is a plain word.
func keyExpressionName(name string) string {
	special := func(r rune) bool {
		return r != '_' && (r < '0' || r > '9') && (r < 'A' || r > 'Z') && (r < 'a' || r > 'z')
	}
	if name != "" && (name[0] < '0' || name[0] > '9') && !strings.ContainsFunc(name, special) {
		return name
	}
	return "`" + strings.ReplaceAll(strings.ReplaceAll(name, `\`, `\\`), "`", "\\`") + "`"
}

// resolveConstraintColumns resolves the columns a UNIQUE or FOREIGN KEY
// constraint lists on its own table. The columns a foreign key references are
// on another table, which [resolveReferencedColumns] reads once every table is
// declared.
func resolveConstraintColumns(statement, sourcePlatform string, constraint *schemamodel.Constraint, declared []string) error {
	key := strings.ToUpper(constraint.Type)
	if constraint.Name != "" {
		key += " " + constraint.Name
	}
	if err := resolveKeyColumns(statement, key, sourcePlatform, constraint.Columns, declared); err != nil {
		return err
	}
	return resolveKeyColumns(statement, key+" INCLUDE", sourcePlatform, constraint.IncludeColumns, declared)
}

// resolveIndexColumns resolves the columns index lists, its expressions left
// as written. A UNIQUE index is a key, so a column the table does not declare
// is refused; another index keeps such a name, which the server refuses when
// the index is built.
func resolveIndexColumns(statement, sourcePlatform string, index *schemamodel.Index, declared []string) error {
	key := strings.TrimSpace("UNIQUE index " + index.Name)
	resolve := func(name *string) error {
		if *name == "" {
			return nil
		}
		at := resolveDeclaredName(sourcePlatform, *name, declared)
		switch {
		case at >= 0:
			*name = declared[at]
		case index.Unique && len(declared) > 0:
			return fmt.Errorf("%s: %s names column %s, which the table does not declare", statement, key, *name)
		}
		return nil
	}
	for i := range index.IncludeColumns {
		if err := resolve(&index.IncludeColumns[i]); err != nil {
			return err
		}
	}
	if len(index.Parts) == 0 {
		for i := range index.Fields {
			if err := resolve(&index.Fields[i]); err != nil {
				return err
			}
		}
		return nil
	}
	for i := range index.Parts {
		if index.Parts[i].Expr != "" {
			continue
		}
		if err := resolve(&index.Parts[i].Name); err != nil {
			return err
		}
		if i < len(index.Fields) {
			index.Fields[i] = index.Parts[i].Name
		}
	}
	return nil
}

// resolveElementColumns resolves the columns of the indexes and constraints a
// CREATE TABLE declares, which order lists.
func resolveElementColumns(
	statement, sourcePlatform string, database *schemamodel.Database, order []namedElement, declared []string,
) error {
	for _, element := range order {
		var err error
		if element.isIndex() {
			err = resolveIndexColumns(statement, sourcePlatform, &database.Indexes[element.index], declared)
		} else {
			err = resolveConstraintColumns(statement, sourcePlatform, &database.Constraints[element.constraint], declared)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// ResolveReferences resolves foreign keys deferred by [Options.DeferReferences].
// Call it after appending the last file to the document's base. A child can
// precede the file that declares its parent or its parent's primary key.
func (d *Document) ResolveReferences(dialect string) error {
	if !d.deferReferences {
		return nil
	}
	if err := d.attached.check(d.base.Tables); err != nil {
		return err
	}
	return resolveReferencedColumns([]*schemamodel.Database{d.base}, dialect)
}

// resolveReferencedColumns writes the columns each foreign key references as
// the referenced table declares them. An unresolved explicit reference keeps
// its spelling for comparison. An implicit reference needs a matching key.
func resolveReferencedColumns(databases []*schemamodel.Database, sourcePlatform string) error {
	resolve := func(table string, columns []string) {
		referenced := resolveTable(databases, table, sourcePlatform)
		if referenced == nil {
			return
		}
		declared := keyableColumns(databases, *referenced)
		for i, written := range columns {
			if at := resolveDeclaredName(sourcePlatform, written, declared); at >= 0 {
				columns[i] = declared[at]
			}
		}
	}
	for _, database := range databases {
		for i := range database.Constraints {
			constraint := &database.Constraints[i]
			if !isForeignKey(*constraint) {
				continue
			}
			if len(constraint.ForeignColumns) == 0 && constraint.ForeignColumn == "" {
				columns, err := referencedPrimaryKey(databases, sourcePlatform, constraint.ForeignTable, constraint.Name, len(constraint.Columns))
				if err != nil {
					return err
				}
				constraint.ForeignColumn = columns[0]
				if len(columns) > 1 {
					constraint.ForeignColumns = slices.Clone(columns)
				}
				continue
			}
			resolve(constraint.ForeignTable, constraint.ForeignColumns)
			if constraint.ForeignColumn != "" {
				column := []string{constraint.ForeignColumn}
				resolve(constraint.ForeignTable, column)
				constraint.ForeignColumn = column[0]
			}
		}
		if err := resolveFieldReferences(databases, database.Fields, sourcePlatform, resolve); err != nil {
			return err
		}
	}
	return nil
}

// Resolve omitted targets after all tables and ALTER statements so a child
// may precede its parent. A composite key uses the declared key order.
func resolveFieldReferences(databases []*schemamodel.Database, fields []schemamodel.Field, sourcePlatform string, resolve func(string, []string)) error {
	for i := range fields {
		field := &fields[i]
		open := strings.LastIndex(field.Foreign, "(")
		if open < 0 && field.Foreign != "" {
			columns, err := referencedPrimaryKey(databases, sourcePlatform, field.Foreign, field.Name, 1)
			if err != nil {
				return err
			}
			field.Foreign += "(" + columns[0] + ")"
			continue
		}
		if open < 0 || !strings.HasSuffix(field.Foreign, ")") {
			continue
		}
		column := []string{field.Foreign[open+1 : len(field.Foreign)-1]}
		resolve(field.Foreign[:open], column)
		field.Foreign = field.Foreign[:open+1] + column[0] + ")"
	}
	return nil
}

func referencedPrimaryKey(databases []*schemamodel.Database, dialect, table, key string, width int) ([]string, error) {
	parent := resolveTable(databases, table, dialect)
	if parent == nil {
		return nil, fmt.Errorf("foreign key %s: cannot resolve the primary key of undeclared table %s", key, table)
	}
	columns := parent.PrimaryKey
	if len(columns) == 0 {
		fields, _ := tableColumns(databases, parent.StructName)
		for _, field := range fields {
			if field.Primary {
				columns = append(columns, field.Name)
			}
		}
	}
	if len(columns) != width || len(columns) == 0 {
		return nil, fmt.Errorf("foreign key %s has %d columns but the primary key of %s has %d", key, width, table, len(columns))
	}
	return columns, nil
}
