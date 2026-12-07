package sqlschema

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgname"
	"ptah.run/internal/schemaprep"
)

// inlineConstraintCommentTarget finds the comment of a constraint the
// document declares where the model keeps no constraint record: the primary
// key, and a CHECK, UNIQUE or FOREIGN KEY written on a column. It answers
// for a PostgreSQL-family source only, whose server names every such
// constraint by a rule the reader follows.
//
// pg_dump writes `COMMENT ON CONSTRAINT users_pkey ON app.users` for a
// commented key, and a hand-written file names the key the server derived
// for `id int PRIMARY KEY` the same way. Measured on PostgreSQL 19: `id int
// PRIMARY KEY, n int CHECK (n > 0), e text UNIQUE` on users builds users_pkey,
// users_n_check and users_e_key, and `user_id int REFERENCES users (id)` on
// orders builds orders_user_id_fkey; each takes COMMENT ON CONSTRAINT.
//
// A primary key keeps its comment on the table, under the name the server
// gave it. A column's CHECK, UNIQUE or
// foreign key moves to the table's constraints under the name the server
// gave it, which is the same constraint, so that it can carry the comment;
// the column's own copy is cleared so the constraint is declared once.
func inlineConstraintCommentTarget(
	databases []*schemamodel.Database, statement commentStatement, sourcePlatform string,
) (*string, bool) {
	if !namesConstraintsLikePostgres(sourcePlatform) || statement.table == "" {
		return new(string), false
	}
	table := resolveTable(databases, normalizeSQLTableReference(sourcePlatform, statement.table), sourcePlatform)
	if table == nil {
		return new(string), false
	}
	name := normalizeSQLIdentifier(sourcePlatform, statement.name)
	if declaresPrimaryKey(databases, *table) && name == cmp.Or(table.PrimaryKeyName, pgname.PrimaryKey(table.Name, nil)) {
		// COMMENT ON CONSTRAINT names the key, so a key the server named
		// keeps that name where it carries a comment.
		namePrimaryKey(table, tableFields(databases, table.StructName), name)
		return &table.PrimaryKeyComment, true
	}
	for _, database := range databases {
		for i := range database.Fields {
			field := &database.Fields[i]
			if field.StructName != table.StructName {
				continue
			}
			if constraint, moved := movedColumnConstraint(*table, field, name); moved {
				database.Constraints = append(database.Constraints, constraint)
				return &database.Constraints[len(database.Constraints)-1].Comment, true
			}
		}
	}
	return new(string), false
}

// tableFields copies the columns the document declares for structName.
func tableFields(databases []*schemamodel.Database, structName string) []schemamodel.Field {
	var fields []schemamodel.Field
	for _, database := range databases {
		for _, field := range database.Fields {
			if field.StructName == structName {
				fields = append(fields, field)
			}
		}
	}
	return fields
}

// declaresPrimaryKey reports whether the document declares a primary key for
// table, on the table or on one of its columns.
func declaresPrimaryKey(databases []*schemamodel.Database, table schemamodel.Table) bool {
	if len(table.PrimaryKey) > 0 || len(table.PrimaryKeyParts) > 0 {
		return true
	}
	return slices.ContainsFunc(databases, func(database *schemamodel.Database) bool {
		return slices.ContainsFunc(database.Fields, func(field schemamodel.Field) bool {
			return field.StructName == table.StructName && field.Primary
		})
	})
}

// movedColumnConstraint answers the table constraint a constraint of field
// named name becomes, and clears the field's own copy. The CHECK and the
// foreign key carry the name the reader gave them; the UNIQUE carries none
// unless the server numbered it, so it answers to <table>_<column>_key. A
// foreign key that names no referenced column stays on the column: the
// server references the primary key there, which a table constraint would
// have to name.
func movedColumnConstraint(table schemamodel.Table, field *schemamodel.Field, name string) (schemamodel.Constraint, bool) {
	owner := normalizeSQLTableReference("", table.QualifiedName())
	switch {
	case field.Check != "" && field.CheckName == name:
		constraint := schemamodel.Constraint{StructName: field.StructName, Name: name, Type: "CHECK", Table: owner,
			CheckExpression: field.Check, NotEnforced: field.CheckNotEnforced}
		field.Check, field.CheckName, field.CheckNotEnforced = "", "", false
		return constraint, true
	case field.Unique && strings.TrimSpace(field.UniqueExpr) == "" && pgname.ColumnKey(table.Name, field.Name) == name:
		field.Unique = false
		return numberedKeyOnTable(field.StructName, table.QualifiedName(), field.Name, name), true
	case field.Foreign != "" && field.ForeignKeyName == name && strings.Contains(field.Foreign, "("):
		reference := schemaprep.ParseForeignKeyReference(field.Foreign)
		if reference == nil {
			return schemamodel.Constraint{}, false
		}
		constraint := schemamodel.Constraint{StructName: field.StructName, Name: name, Type: "FOREIGN KEY", Table: owner,
			Columns: []string{field.Name}, ForeignTable: reference.Table, ForeignColumn: reference.Column,
			ForeignColumns: []string{reference.Column}, OnDelete: field.OnDelete, OnUpdate: field.OnUpdate,
			Deferrable: field.Deferrable, Initially: field.Initially, Match: field.ForeignKeyMatch,
			NotEnforced: field.ForeignKeyNotEnforced}
		field.Foreign, field.ForeignKeyName, field.ForeignKeyNameDerived = "", "", false
		field.OnDelete, field.OnUpdate, field.Deferrable, field.Initially = "", "", false, ""
		field.ForeignKeyMatch, field.ForeignKeyNotEnforced = "", false
		return constraint, true
	default:
		return schemamodel.Constraint{}, false
	}
}
